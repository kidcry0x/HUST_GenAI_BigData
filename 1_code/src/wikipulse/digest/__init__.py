"""Pulse Digest: hourly, LLM-written notes on the Wikipedia pages with unusual edit activity.

Optional and off the real-time path (spec section 18): ``hot_pages`` finds the bursts,
``sources`` fetches what the LLM may use, ``prompts`` / ``llm`` write the note, ``guardrails``
and an LLM judge decide whether it is shown, otherwise a stats-only text is published.
"""
