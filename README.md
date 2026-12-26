# Universal Telegram Downloader

A self-hosted Telegram bot that downloads supported media links and records supported **public** live streams. Files are processed on your server and sent back in your Telegram chat. Use it only for content you have permission to save.

## Quick start (Python)

You need Python 3.12+, FFmpeg (`ffmpeg` and `ffprobe`), and Node.js. Clone or download this repository, then open a terminal in its folder.

1. Create a Telegram bot with [@BotFather](https://t.me/BotFather) and copy its token. Find your numeric Telegram user ID.
2. Create a virtual environment and install dependencies:

   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   cp .env.example .env
   ```

   On Windows PowerShell: `py -3.12 -m venv .venv`, `.\.venv\Scripts\Activate.ps1`, `pip install -r requirements.txt`, then `Copy-Item .env.example .env`.

3. Edit your local `.env` and fill in:

   ```dotenv
   BOT_TOKEN=your_bot_token
   ALLOWED_TELEGRAM_USER_IDS=your_numeric_telegram_id
   DOWNLOAD_DIR=./data
   ```

   Keep `.env` private. Never paste the token or cookie/proxy credentials into Telegram, issues, or commits.
4. Start the bot:

   ```bash
   python bot.py
   ```

5. Open your bot's private chat, send `/start`, then test with a small file URL you own. The hosted Telegram Bot API normally limits uploads to 50 MB. A separately configured local Bot API server is needed for larger uploads.

## Docker

Docker builds an image with Python, FFmpeg, Node.js, and Streamlink. Create `.env` as above, then:

```bash
docker build -t universal-telegram-downloader .
docker volume create utd-data
docker run -d --name utd-bot --restart unless-stopped \
  --env-file .env -e DOWNLOAD_DIR=/data \
  -v utd-data:/data universal-telegram-downloader
docker logs -f utd-bot
```

The named volume keeps downloads and schedule state across container restarts. Keep the same volume when updating the image. Do not mount production cookie files or credentials into a public test instance.

## Everyday use

- Send a supported media URL to download it.
- Send a supported public Chaturbate or Stripchat live URL, choose a quality, and use **Stop Recording** to finish.
- Use `/schedule` to set a live recording; `/schedules` lists and manages saved schedules.
- Use `/proxy` or **Proxy Websites** to choose which website domains use your optional download proxy. Configure proxy URLs only in the local `.env`.
- Use `/history` for recordings, `/stop` to stop your tasks, and `/help` for supported inputs.

Direct links, HLS/DASH, Gofile, Bunkr, X posts, and sites supported by yt-dlp are among the supported inputs. Sites can change; a supported URL does not guarantee an available download. Private, paid, or restricted streams are not accessed.

## Troubleshooting

| Problem | Check |
| --- | --- |
| Bot does not reply | Is it running? Is the token correct? Is your numeric ID listed in `.env`? Use one bot instance per token. |
| Upload is too large | Try a smaller file or configure a local Telegram Bot API endpoint. |
| Recording unavailable | Confirm the public stream is online and playable; the site may block extraction. |
| Files missing after restart | Keep `DOWNLOAD_DIR` on persistent, writable storage (the Docker volume above). |

Run offline tests with `python -m unittest discover -s tests -v`. See [SECURITY.md](SECURITY.md) before exposing a bot to other users. Project-owned code is MIT licensed; the vendored Threads extractor has a separate [Unlicense notice](THIRD_PARTY_NOTICES.md).
