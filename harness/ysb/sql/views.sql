-- YSB's ad -> campaign map (harness/ysb/QUERY.md): PostgreSQL on the VM (harness/ysb/vm_ysb_postgres.sh), read through
-- Flink SQL's JDBC connector; the lookup join loads the whole table into its cache (YSB's Flink job caches the map it
-- reads from Redis). The map is static during a run. Which database (README, "Two campaigns tables"): the harness fills
-- in ${CAMPAIGNS_*} from the properties file BS_CAMPAIGNS_CONF (run.views_sql): ysb_gate (table B) for the gate, the
-- fault streams and the benchmark; ysb_dev (table A, the default) for the agent's recorded streams.
CREATE TABLE campaigns (
    ad_id STRING,
    campaign_id STRING,
    PRIMARY KEY (ad_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = '${CAMPAIGNS_URL}',
    'table-name' = 'campaigns',
    'username' = '${CAMPAIGNS_USER}',
    'password' = '${CAMPAIGNS_PASSWORD}',
    'lookup.cache' = 'FULL'
);
