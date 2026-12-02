#!/usr/bin/env bash
# Reference commands. Run the relevant blocks manually.
echo "Reference only. Follow appendix A and run commands manually." >&2
exit 1

# tag::appa-input-06[]
bash examples/appendix-a/install-cli.sh
source "$HOME/.local/share/strimzi-book/env.sh"
# end::appa-input-06[]

# tag::appa-input-07[]
uname -s
uname -m
command -v docker kind kubectl bash
docker --version
kind version
kubectl version --client
bash --version
# end::appa-input-07[]

# tag::appa-input-08[]
docker context show
docker context ls
printf 'DOCKER_CONTEXT=%s\n' "${DOCKER_CONTEXT-}"
printf 'DOCKER_HOST=%s\n' "${DOCKER_HOST-}"
docker info
docker ps
kind get clusters
# end::appa-input-08[]

# tag::appa-input-09[]
df -h .
docker system df
# end::appa-input-09[]

# tag::appa-input-10[]
command -v docker
docker info
# end::appa-input-10[]

# tag::appa-input-18[]
docker info --format '{{.DockerRootDir}}'
colima ssh -- df -h /var/lib/docker /var/lib/containerd
# end::appa-input-18[]
