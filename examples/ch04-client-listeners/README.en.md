# Chapter 4. Host client setup and troubleshooting

Run `bash prepare.sh` from `examples/ch04-client-listeners` in the terminal where you will run the host client. The script uses Python 3.8–3.14 to create `.host-client-venv` and installs the hash-pinned `kafka-python==3.0.2` wheel. It needs network access to download the wheel. On Ubuntu or WSL2, if Python cannot create the environment, install the venv package for your Python version. If the download fails, check access to PyPI before retrying. The script stops if it finds an existing lab cluster, kubeconfig or virtual environment. Inspect the paths and use the chapter's `cleanup.sh` to remove resources from an earlier run before starting over.

If an older run left an unmarked `.host-client-venv`, inspect its path and contents. Once you confirm it belongs to this lab, move it to an unused backup name before retrying setup.

If setup reports a port conflict, check which process holds the port listed by `python3 check-host-ports.py`. The lab needs ports 19092–19094 for Kafka and 19993–19994 for the failed-connection exercise.

After applying the external listener in section 4.3, run `bash inspect-external.sh normal` from the chapter directory. The bootstrap endpoint is `127.0.0.1:19092`. The metadata should advertise broker ports 19093 and 19094. If bootstrap succeeds but producing fails, compare the advertised ports with the kind port mappings and the NodePort Services. A successful TCP connection to bootstrap alone does not confirm that the client can reach either broker.

[Full lab procedure in Korean](README.md)
