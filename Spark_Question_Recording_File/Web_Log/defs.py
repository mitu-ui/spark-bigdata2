import re

log_pattern = r'(\d+\.\d+\.\d+\.\d+) - - \[.*?\] "(?:GET|POST) (.*?) HTTP/.*?" \d+ \d+ ".*?" ".*?"'

def extract_ip_url(line):
    """从日志行提取 IP 和 URL"""
    match = re.search(log_pattern, line)
    if match:
        ip = match.group(1)
        url = match.group(2)
        return ip, url
    else:
        return None