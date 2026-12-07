// Phần xử lý dữ liệu viết bằng Java (Kafka Streams, Spark). Build / test trong container:
//   docker compose -f docker/docker-compose.yml --profile build run --rm gradle gradle test
rootProject.name = "kltn-pipeline"

include("normalize-core")
include("normalize-streams")
include("bulk-import")
