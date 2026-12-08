FROM ghcr.io/music-assistant/server:2.10.13
COPY ma_provider/ /app/venv/lib/python3.14/site-packages/music_assistant/providers/ma_alexa/
COPY icons/ /app/icons/
