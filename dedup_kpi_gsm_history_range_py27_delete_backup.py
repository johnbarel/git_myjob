#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""Spark 2.4 / Python 2.7: sequential, per-day KPI version cleanup.

Dry-run by default. --publish requires an exclusive maintenance window.
All rows for a KPI's maximum load_ts are kept (not dimension-level DISTINCT).
"""
import argparse
import datetime
import sys
import uuid
from pyspark.sql import SparkSession, functions as F

ROOT = 'hdfs://codaas/warehouse/tablespace/external/hive/facts.db/kpi_gsm_history'


def parse_day(value):
    return datetime.datetime.strptime(value, '%Y%m%d').date()


def day_values(start, end):
    d = start
    while d <= end:
        yield int(d.strftime('%Y%m%d'))
        d += datetime.timedelta(days=1)


def process_day(spark, fs, jvm, base, source_table, day, publish, delete_backup):
    part = '{}/source_table={}/tbl_dt={}'.format(base, source_table, day)
    path = jvm.org.apache.hadoop.fs.Path(part)
    if not fs.exists(path):
        print('SKIP {}: physical partition not found'.format(day))
        return ('skipped', 0)

    df = spark.table('facts.kpi_gsm_history').where(
        (F.col('source_table') == source_table) & (F.col('tbl_dt') == day))
    if df.filter(F.col('kpi_cd').isNull() | F.col('load_ts').isNull()).limit(1).count():
        raise RuntimeError('{}: null kpi_cd or load_ts'.format(day))

    # Aggregate only within the selected day; retain all dimension rows for newest version.
    latest = df.groupBy('kpi_cd').agg(F.max('load_ts').alias('_latest_ts'))
    clean = (df.join(latest, 'kpi_cd', 'inner')
             .where(F.col('load_ts') == F.col('_latest_ts'))
             .drop('_latest_ts'))
    before = df.count()
    after = clean.count()
    if before == 0:
        print('SKIP {}: empty partition'.format(day))
        return ('skipped', 0)
    if after == 0 or after > before:
        raise RuntimeError('{}: invalid row counts {} -> {}'.format(day, before, after))
    if df.select('kpi_cd').distinct().count() != clean.select('kpi_cd').distinct().count():
        raise RuntimeError('{}: KPI count changed'.format(day))
    removed = before - after
    print('{}: original={} retained={} removed={}'.format(day, before, after, removed))
    if not publish:
        return ('dry-run', removed)
    if removed == 0:
        print('{}: no obsolete versions; no rewrite necessary'.format(day))
        return ('unchanged', 0)

    # IMPORTANT: only run when no writers/readers use this partition.
    # Stage in a sibling directory, never within the original partition.
    runid = uuid.uuid4().hex
    stage = part + '.__dedup_stage_' + runid
    backup = part + '.__dedup_backup_' + runid
    stage_path = jvm.org.apache.hadoop.fs.Path(stage)
    backup_path = jvm.org.apache.hadoop.fs.Path(backup)
    if fs.exists(stage_path) or fs.exists(backup_path):
        raise RuntimeError('{}: staging or backup path already exists'.format(day))
    payload = [c for c in clean.columns if c not in ('source_table', 'tbl_dt')]
    clean.select(*payload).write.mode('errorifexists').parquet(stage)
    staged = spark.read.parquet(stage)
    if staged.count() != after or set(staged.columns) != set(payload):
        raise RuntimeError('{}: staged row count or schema mismatch; stage retained: {}'.format(day, stage))
    if staged.filter(F.col('kpi_cd').isNull() | F.col('load_ts').isNull()).limit(1).count():
        raise RuntimeError('{}: staged data has null key or timestamp'.format(day))

    # Two HDFS renames are NOT an atomic transaction. Keep backup for manual rollback.
    if not fs.rename(path, backup_path):
        raise RuntimeError('{}: failed to back up partition; stage retained: {}'.format(day, stage))
    try:
        if not fs.rename(stage_path, path):
            raise RuntimeError('{}: failed to publish staged partition'.format(day))
    except Exception:
        if not fs.exists(path):
            if not fs.rename(backup_path, path):
                sys.stderr.write('CRITICAL: rollback failed for {}. Backup: {}\n'.format(day, backup))
        raise
    if delete_backup:
        # Delete only after the new partition exists and its data has been checked.
        # HDFS deletion may bypass Trash depending on cluster configuration.
        try:
            published = spark.read.parquet(part)
            if published.count() != after or set(published.columns) != set(payload):
                raise RuntimeError('published partition count/schema mismatch')
        except Exception as exc:
            raise RuntimeError('{}: published validation failed; backup retained at {}: {}'.format(day, backup, exc))
        if not fs.delete(backup_path, True):
            raise RuntimeError('{}: published but could not delete backup at {}'.format(day, backup))
        print('{}: PUBLISHED and backup DELETED'.format(day))
    else:
        print('{}: PUBLISHED; backup retained: {}'.format(day, backup))
    return ('published', removed)


def main():
    parser = argparse.ArgumentParser(description='Deduplicate KPI history for a date range (dry-run by default)')
    parser.add_argument('--source-table', required=True)
    parser.add_argument('--start-dt', required=True, help='YYYYMMDD')
    parser.add_argument('--end-dt', required=True, help='YYYYMMDD, inclusive')
    parser.add_argument('--root', default=ROOT)
    parser.add_argument('--publish', action='store_true', help='Rewrite affected partitions; requires exclusive access')
    parser.add_argument('--delete-backup', action='store_true', help='Delete each backup after successful publication and validation')
    args = parser.parse_args()
    if args.delete_backup and not args.publish:
        parser.error('--delete-backup requires --publish')
    start, end = parse_day(args.start_dt), parse_day(args.end_dt)
    if end < start:
        parser.error('--end-dt must be on or after --start-dt')
    if '/' in args.source_table or '=' in args.source_table or '..' in args.source_table:
        parser.error('Unsafe source-table partition value')
    if not args.root.startswith('hdfs://'):
        parser.error('--root must be an HDFS URI')

    spark = SparkSession.builder.appName('KPI_GSM_HISTORY_DEDUP_RANGE').enableHiveSupport().getOrCreate()
    spark.conf.set('spark.sql.session.timeZone', 'Africa/Brazzaville')
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    base = args.root.rstrip('/')
    fs = jvm.org.apache.hadoop.fs.Path(base).getFileSystem(conf)
    stats = {'published': 0, 'unchanged': 0, 'skipped': 0, 'dry-run': 0}
    removed_total = 0
    print('MODE: {}'.format('PUBLISH (exclusive access required)' if args.publish else 'DRY RUN (read only)'))
    try:
        for day in day_values(start, end):
            # Fail fast: do not continue to other dates after an error.
            status, removed = process_day(spark, fs, jvm, base, args.source_table, day, args.publish, args.delete_backup)
            stats[status] += 1
            removed_total += removed
        print('COMPLETE: {} | obsolete rows identified: {}'.format(stats, removed_total))
        if args.publish:
            print('No concurrent readers/writers. Backups {}'.format('deleted after validation' if args.delete_backup else 'retained for rollback'))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
