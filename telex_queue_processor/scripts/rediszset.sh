redis-cli -n 2 ZRANGE integration_schedule 0 -1 WITHSCORES | while read -r item; do read -r score; echo "$item" | jq . ; echo "Score: $score"; echo; done
