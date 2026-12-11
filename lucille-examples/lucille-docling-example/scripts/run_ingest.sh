#!/bin/bash
# run from the lucille-docling-example directory via ./scripts/run_ingest.sh
java -Dlog4j2.configurationFile=classpath:lucille-log4j2.xml -Dconfig.file=conf/docling-example.conf -cp 'target/lib/*' com.kmwllc.lucille.core.Runner
