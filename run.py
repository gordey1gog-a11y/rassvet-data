import os,subprocess
unit=os.environ['UNIT']
if unit=='rank':
    from rank import main
elif unit.startswith(('pack:', 'pack2:', 'pack3:', 'pack4:')):
    from pack import main
elif unit.startswith('verify:'):
    args=unit.split(':')[1:]
    subprocess.run(['python','verification/check.py',*args],check=True)
    raise SystemExit(0)
else:
    if ':L3:' in unit:
        subprocess.run(['g++','-O3','-shared','-fPIC','orderstats.cpp','-o','orderstats.so'],check=True)
    from layer import main
main()
