# datingbot

Anonymous Telegram dating bot built with Pyrogram and MongoDB.

[Setup](./docs/setup.md) · [Commands](./docs/commands.md)

## Features

- **Anonymous Profiles**: Guided profile creation with optional photo, height, bio, and preferences.
- **Channel Posting**: Publishes anonymous profile cards to a Telegram channel with deep-link buttons.
- **Search & Filters**: Multi-criteria search with escaped regex matching and rate limiting.
- **Spam & Flood Protection**: Cooldowns, input sanitization, ban checks, and `FloodWait` handling.
- **Admin Tools**: `/ban`, `/unban`, `/broadcast`, and `/stats` with audit logging.
- **Reliability & Privacy**: MongoDB indexes with 24h TTL on temporary sessions, `FloodWait`-aware broadcasts, self-chat & ban guards on callbacks, and bounded rate-limiter pruning.
