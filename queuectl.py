#!/usr/bin/env python3
"""
QueueCTL - CLI Entry Point
A production-grade job queue system with worker processes, retry mechanisms, and DLQ.
"""

import os
import sys

# Add src directory to Python path
current_dir = os.path.dirname(os.path.abspath(__file__))
src_dir = os.path.join(current_dir, 'src')
sys.path.insert(0, src_dir)

from cli import main

if __name__ == '__main__':
    main()