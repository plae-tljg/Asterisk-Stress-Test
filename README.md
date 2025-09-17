# Startup

## venv

```bash
source test_phone_stress_env/bin/activate
```

## For 50 concurrent calls

```bash
python -m run_softphones_subprocess
python -m ami_server_call_concurrent
```

## For 150 concurrent calls

Note that it is OK to have max-worker less than total number of endpoints, but it may affect phone performance later.  

```bash
python -m softphones_bulk_run --start 1102 --end 1701 --max-workers 600
python -m ami_server_call_concurrent --start 1102 --end 1701 --max-workers 600
```

```bash
python -m softphones_bulk_run --start 1102 --end 2301 --max-workers 1200
python -m ami_server_call_concurrent --start 1102 --end 2301 --max-workers 1200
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

1. To generate long `pjsip.conf` for numerous endpoints:  

    ```bash
    python -m src.utils.stress_test_gen_template.py
    ```

2. To make singel softphone:  

    ```bash
    python -m src.softphone.softphone_single --username 1395 --password password --sip-port 6999 
    ```

3. To simulate single call (initiated by AMI server):  

    ```bash
    python -m src.ami.ami_server_call_single
    ```
