import asyncio
from asterisk.ami import AMIClient, SimpleAction

# --- 配置 ---
AMI_HOST = '192.168.10.181'
AMI_PORT = 5038
AMI_USERNAME = 'amiuser'
AMI_PASSWORD = 'password'

CALLER_ID = 'Python Script'
CALL_FROM = 'PJSIP/1102'
CALL_TO = '1101'
CONTEXT = 'from-internal'

async def make_asterisk_call():
    client = None
    try:
        client = AMIClient(address=AMI_HOST, port=AMI_PORT)
        login_resp = client.login(username=AMI_USERNAME, secret=AMI_PASSWORD).response
        if login_resp.status == 'Success':
            print("AMI登录成功。")
            action = SimpleAction(
                'Originate',
                Channel=CALL_FROM,
                Exten=CALL_TO,
                Priority=1,
                Context=CONTEXT,
                CallerID=CALLER_ID,
                Timeout=30000
            )
            print(f"发起呼叫: {CALL_FROM} -> {CALL_TO}")
            resp = client.send_action(action).response
            if resp.status == 'Success':
                print("呼叫发起成功。")
            else:
                print(f"呼叫发起失败: {resp.status}")
        else:
            print(f"AMI登录失败: {login_resp.status}")
    except Exception as e:
        print(f"发生异常: {e}")
    finally:
        if client:
            client.logoff()
            print("已断开AMI连接。")

if __name__ == "__main__":
    asyncio.run(make_asterisk_call())
