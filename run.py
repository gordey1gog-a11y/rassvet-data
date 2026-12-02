import os
if os.environ['UNIT']=='rank':
    from rank import main
else:
    from layer import main
main()
