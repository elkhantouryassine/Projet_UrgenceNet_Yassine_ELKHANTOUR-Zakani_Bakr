param([string]$Done)
. "$PSScriptRoot\common.ps1" -Title "Windows PowerShell - Kafka consumer groups" -Cols 168 -Lines 18
Clear-Host
Show-Run 'docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic urgences_test --group urgencenet-console-demo-2 --from-beginning --max-messages 500 > $null'
Show-Run 'docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group urgencenet-console-demo-2'
Show-Run 'docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list'
Set-Content $Done ok
