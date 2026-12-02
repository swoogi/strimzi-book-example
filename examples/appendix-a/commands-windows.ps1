# Reference commands. Run the relevant blocks manually.
throw "Reference only. Follow appendix A and run the relevant commands manually."

# tag::appa-input-03[]
wsl --install -d Ubuntu-24.04
# end::appa-input-03[]

# tag::appa-input-12[]
wsl --list --verbose
# end::appa-input-12[]

# tag::appa-input-13[]
wsl -d Ubuntu-24.04
# end::appa-input-13[]

# tag::appa-input-16[]
wsl --terminate Ubuntu-24.04
wsl -d Ubuntu-24.04
# end::appa-input-16[]
