
//If Container is stoped start it again 

docker start kafka-kraft

//IF file name is different than docker-compose.yaml
docker compose -f docker-compose2.yaml up -d
