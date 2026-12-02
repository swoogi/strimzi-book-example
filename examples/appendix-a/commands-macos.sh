#!/usr/bin/env bash
# Reference commands. Run the relevant blocks manually.
echo "Reference only. Follow appendix A and run commands manually." >&2
exit 1

# tag::appa-input-01[]
brew install colima docker
colima start --runtime docker --cpu 4 --memory 8
docker info
# end::appa-input-01[]

# tag::appa-input-02[]
brew_install=https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh
/bin/bash -c "$(curl -fsSL "$brew_install")"
# end::appa-input-02[]

# tag::appa-input-11[]
command -v brew
brew --version
# end::appa-input-11[]
