"""Shared Spark transformations. Raw events represent full claim snapshots."""
from pyspark.sql import functions as F
from pyspark.sql.window import Window

SCHEMA = 'claim string, revision int, product string, status string, reserve_paise long'
SAMPLE = [
    ('C1',1,'MOTOR','OPEN',200000),
    ('C1',2,'MOTOR','CLOSED',0),
    ('C1',2,'MOTOR','CLOSED',0),
    ('C2',3,'FIRE','OPEN',450000),
    ('C2',1,'FIRE','OPEN',580000),
    ('C3',1,'MOTOR','OPEN',170000),
    ('C4',1,'FIRE','OPEN',-100),
    ('C5',1,'MOTOR','OPEN',10000),
    ('C5',1,'MOTOR','OPEN',15000),
    ('C6',1,'FIRE','PENDING',2000),
]

def refine(raw):
    # Remove identical replays before counting distinct snapshots per key.
    data = raw.select('claim','revision','product','status','reserve_paise').distinct()
    key = Window.partitionBy('claim','revision')
    reason = (F.when(~F.coalesce(F.col('claim').rlike('^C[0-9]+$'), F.lit(False)), 'invalid_id')
              .when(F.coalesce('revision',F.lit(0)) < 1, 'invalid_revision')
              .when(F.count('*').over(key)>1,'conflicting_revision')
              .when(~F.coalesce('product',F.lit('')).isin('MOTOR','FIRE'),'invalid_product')
              .when(~F.coalesce('status',F.lit('')).isin('OPEN','CLOSED'),'invalid_status')
              .when(F.coalesce('reserve_paise',F.lit(-1))<0,'invalid_reserve')
              .when((F.col('status')=='CLOSED') & (F.col('reserve_paise')!=0),'nonzero_closed'))
    tagged = data.withColumn('reason',reason)
    invalid = tagged.where('reason IS NOT NULL')
    # Block the whole claim on any unresolved exception to prevent stale fallback.
    blocked = invalid.select('claim').distinct()
    clean = tagged.where('reason IS NULL').drop('reason').join(blocked,'claim','left_anti')
    latest = Window.partitionBy('claim').orderBy(F.desc('revision'))
    silver = clean.withColumn('rn',F.row_number().over(latest)).where('rn=1').drop('rn')
    return silver, invalid

def totals(silver):
    return (silver.filter("status='OPEN'").groupBy('product')
            .agg(F.count('*').alias('open_claims'),
                 F.sum(F.col('reserve_paise').cast('decimal(24,0)')).alias('reserve_paise')))
