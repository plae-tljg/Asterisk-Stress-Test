import re

def extract_message_from_response_str(response_object):
    response_str = str(response_object)
    match = re.search(r'Message:\s*(.*)', response_str)
    if match:
        return match.group(1).strip()
    return 'No detailed message found in response.'