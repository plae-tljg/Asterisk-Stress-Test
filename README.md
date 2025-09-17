# Startup

This is for doign stress test on Asterisk Ubuntu Server. It will simulate near `1000` concurrent calls to endpoints which involving checking and updating DB, so as for us to detect real load on server (`192.168.10.181`, the VM of this server).  

Note that the older version does this by making `1000` number of python softphone, but as in production environment, the numerous calls are made thru trunk server which is then directed to a fixed endpoint of this server, so we don't actually need this many softphones. And this will also reduce registration load of Asterisk phone server.  

## venv

```bash
source test_phone_stress_env/bin/activate
```

## For concurrent calls

This project now uses a single fixed endpoint (1102) to simulate production environment where numerous calls come through external trunks to a fixed endpoint, reducing Asterisk server load significantly.

To make single softphone (only need one):  

```bash
python -m src.softphone.softphone_single --username 1102 --password password --sip-port 5060 
```

To run concurrent call stress test:

```bash
python ami_server_call_concurrent.py --calls 600 --workers 600 --retries 3 --delay 1.0
python ami_server_call_concurrent.py --calls 1200 --workers 1200 --retries 3 --delay 1.0
```

## For FastAGI

To start the FASTAGI server:  

```bash
python fastagi_concurrent.py
```

## For performance Monitor

```bash
./asterisk_server_monitor.sh
```

To analyze data,  

```bash
python3 log_analyzer.py
```

## Other Modules

1. To simulate single call (initiated by AMI server):  

    ```bash
    python -m src.ami.ami_server_call_single
    ```

2. After getting full asterisk log, need simplify it since many are replicate (if log setting too verbose too loose):  

    ```bash
    python -m src.monitor.simplify_asterisk_log full.log simplified.log
    ```

### Miscellaneous: SiPP

Not work, but command  

```bash
sipp -sf call_1101_auth.xml -i 192.168.10.244 -p 5060 -m 100 -l 100 -s 1101 192.168.10.181 -r 10 -rp 1000 -f 10 -trace_err -trace_stat -stat_delimiter ";" -stf stats.csv -inf endpoints.csv -au 1101 -ap password
```
