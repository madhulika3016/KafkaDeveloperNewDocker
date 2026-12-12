
//If Container is stoped start it again 

docker start kafka-kraft

//IF file name is different than docker-compose.yaml
docker compose -f docker-compose2.yaml up -d

Note: When tearing down the stack later, include kafka-ui in your cleanup command: 
docker stop kafka-ui schema-registry kafka 
&& 
docker rm kafka-ui schema-registry kafka 
&& 
docker network rm kafka-net

# Check for any running or stopped Docker containers using port 8080
docker ps -a --filter "publish=8080"

# Check host processes using port 8080 (Linux/macOS)
lsof -i :8080 || ss -tulpn | grep 8080

docker rm -f kafka-ui
