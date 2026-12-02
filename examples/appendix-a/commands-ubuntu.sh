#!/usr/bin/env bash
# Reference commands. Run the relevant blocks manually.
echo "Reference only. Follow appendix A and run commands manually." >&2
exit 1

# tag::appa-input-04[]
bash examples/appendix-a/install-docker-ubuntu.sh
# end::appa-input-04[]

# tag::appa-input-05[]
newgrp docker
docker info
# end::appa-input-05[]

# tag::appa-input-14[]
cat /etc/os-release
ps -p 1 -o comm=
# end::appa-input-14[]

# tag::appa-input-15[]
sudoedit /etc/wsl.conf
# end::appa-input-15[]

# tag::appa-input-17[]
systemctl status docker --no-pager
id -nG
# end::appa-input-17[]
