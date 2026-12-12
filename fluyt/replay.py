"""python -m fluyt.replay from-cache ...   (build a replay CSV; see fluyt.feeds.replay)"""
import sys

from fluyt.feeds.replay import main

if __name__ == "__main__":
    sys.exit(main())
