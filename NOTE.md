# Note about Stress Test

## First Attempt

Initially, make several softphones by python modules. Then generate `pjsip.conf` for endpoints for about `1200` endpoints.  

The results are variable, not all calls are made.  

## Second Attempt

Use `LOCAL` channel to initiate concurrent calls instead of softphones, since using too many endpoints may post problem by incurring too many `INVITE` registration which creates loads.  

Use just 1 or 2 endpoints to simulate the production environment which trunk server is used.  

Also try reduce interactions between asterisk server and FASTAGI server, example not use `agi.verbose()`.  

## Setting Altered

In VM setting, changed cores from `2` to `4`, remain `8GB` RAM.  

1. `asterisk.conf`:  

    ```conf
    maxcalls = 10000    ;change this to double max call since a call (at least thru local channel) will create 2 channel
    maxfiles = 100000   ;means number of concurrent files asterisk can handle
    ```

2. `http.conf`:  

    ```conf
    [general]
    servername=hello
    enabled=yes
    bindaddr=0.0.0.0
    bindport=8088
    sessionlimit=1200
    ```

3. `logger.conf`:  

    ```conf
    [logfiles]
    console => notice,warning,error
    ;console => notice,warning,error,debug
    messages.log => notice,warning,error
    full.log => notice,warning,error,debug,dtmf,fax
    ```

4. `manager.conf`:  

    ```conf
    [general]
    enabled = yes
    webenabled = yes
    port = 5038
    bindaddr = 0.0.0.0
    debug = on ; enable some debugging info in AMI messages (default off).

    [amiuser]
    secret=password
    deny=0.0.0.0/0.0.0.0
    permit=192.168.10.1/255.255.255.0
    read = system,call,log,verbose,agent,user,config,dtmf,reporting,cdr,dialplan,originate
    write = system,call,agent,user,config,command,reporting,originate
    permit=0.0.0.0/0.0.0.0
    read = system,call,log,verbose,agent,user,config,dtmf,reporting,cdr,dialplan,originate
    write = system,call,agent,user,config,command,reporting,originate
    ```

5. `extensions.conf`:  

    ```conf
    [stress-call-flow]
    ; This simulates extension 1200 "making a call"
    exten => _X.,1,NoOp(=== Simulating Call from 1200 ===)
    same => n,Answer()                           ; Auto-answer the call
    ; same => n,Set(CALLERID(num)=1200)
    ; same => n,Set(CALLERID(name)=AutoCaller-${UNIQUEID})
    same => n,AGI(agi://192.168.10.244:4573/fastagi_concurrent.py)
    same => n,Hangup()

    [stress-callee]
    ; This simulates extension 1201 "answering the call"
    exten => 1201,1,NoOp(=== Callee 1201 Auto-Answering ===)
    same => n,Answer()                           ; Auto-answer the call
    same => n,NoOp(=== Callee 1201 stage 2 Auto-Answering ===)
    same => n,AGI(agi://192.168.10.244:4573/fastagi_concurrent.py)
    same => n,NoOp(=== Callee 1201 stage 3 auto-Answering ===)
    same => n,Hangup()
    ```

### Some setting not used now

1. `ari.conf`:  

    ```conf
    ; Asterisk ARI 配置文件
    ; 启用ARI (Asterisk REST Interface) 以提供对通道的最大控制

    [general]
    ; 启用ARI
    enabled = yes

    [asterisk]
    type = user
    read_only = no
    password = asterisk
    ```
