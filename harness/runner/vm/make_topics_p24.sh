set -e
cd /home/ec2-user/agent-vm/workspace/bespoke-streaming; source harness/runner/vm/env.sh; K=$BS_KAFKA_HOME
for T in ${TOPICS:-nexmark-dev-p24 nexmark-dev2-p24}; do
$K/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $T --partitions 24 --replication-factor 1 2>&1 | tail -1
T=$T python3 - <<'EOF'
import os, sys, time, subprocess
sys.path.insert(0,'harness/runner'); import run
T=os.environ['T']
rd=run.RUNS/('gen-'+T+'-'+time.strftime('%H%M%S')); rd.mkdir(parents=True)
c=run.Cluster(rd,'rocksdb')
try:
    c.start()
    ddl=(run.SQL/'ddl_kafka.sql').read_text().replace('${TOPIC}',T).replace('${GROUP}','gen')
    if T.startswith('nexmark-dev2'): ddl=ddl.replace("'sink.partitioner' = 'round-robin'","'sink.partitioner' = 'fixed'")
    gen=(run.SQL/'gen_topic.sql').read_text().replace('${TOPIC}',T).replace('${EVENTS_NUM}','5000000')
    gen=gen.replace("SET 'parallelism.default' = '4';","SET 'parallelism.default' = '24';").replace("SET 'pipeline.name'","SET 'pipeline.operator-chaining.enabled' = 'true';\nSET 'pipeline.name'")
    f=c.dir/'gen.sql'; f.write_text(gen.split('\n',1)[0]+'\n'+ddl+'\n'+gen.split('\n',1)[1])
    out=subprocess.run([str(run.FLINK/'bin/sql-client.sh'),'--jar',str(run.GEN_JAR),'-f',str(f)],env=c.env(),capture_output=True,text=True,timeout=300)
    (rd/'gen.log').write_text(out.stdout+out.stderr)
    jid=run.find_job(c,'gen-'+T); print('job',jid)
    end=time.time()+900
    while time.time()<end and run.job_state(c,jid) not in ('FINISHED','FAILED','CANCELED'): time.sleep(2)
    print(T, run.job_state(c,jid))
finally:
    c.stop()
EOF
$K/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $T
done
