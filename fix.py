import subprocess

result = subprocess.run(['git', 'show', '8b81557:server.ts'], capture_output=True, text=True)
if result.returncode == 0:
    with open('server_clean.ts', 'w', encoding='utf-8') as f:
        f.write(result.stdout)
    print(f"File restored from git, size: {len(result.stdout)} chars")
else:
    print(f"Git show failed: {result.stderr}")
