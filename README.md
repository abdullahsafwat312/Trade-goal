# EGX Trading Advisor

A fault-tolerant, English-language Python trading advisor built for the Egyptian Exchange (EGX) using TradingView (tradingview-ta) for real-time EGP prices, a 3-tier LLM fallback chain (DeepSeek -> OpenRouter -> Groq) backed by a deterministic Rule-Based quantitative engine, and consolidated End-of-Day / Pre-Market news digests.

## Key Features
- Real-Time EGP Pricing & Sanity Guards: Fetches live EGP quotes primarily via TradingView with source policy overrides, stale/scale anomaly guards, and bounded timeouts so slow or bad responses never hang the loop.
- 3-Tier LLM Chain + Quant Safety Net: Tries DeepSeek, then OpenRouter, then Groq, falling back automatically to a deterministic Rule-Based engine if LLM providers are unconfigured, rate-limited, or fail.
- Session Gating & Silent News Digests: Gates live price/rotation alerts to active EGX trading hours (Cairo time, Sun-Thu) while collecting, deduplicating, and filtering news silently in the background to deliver consolidated End-of-Day and Pre-Market digests with a 5-state market outlook (Bullish, Bearish, Choppy / Volatile, Flat / Quiet, Sharp Spike).
- Practical Manual Execution Focus: Evaluates fee-aware net P&L, breakeven levels, and manual stances (Hold, Trim / Take Profit, Watch / Wait, Rotate) without automated stop-loss tools or unsupported execution features.

## Quick Start
1. Install dependencies:
   `bash
   pip install -r requirements.txt