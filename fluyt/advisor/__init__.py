"""Recommendation-only advisor for Indonesian retail bonds (SBN) and mutual funds (reksa dana).

Never places orders and never touches the executor or risk gate: it runs as its own command
(python -m fluyt advise). Entry point: fluyt.advisor.runner.run_once. Config: fluyt/advisor/config.py.
"""
