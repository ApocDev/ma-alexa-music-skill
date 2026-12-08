FROM ghcr.io/music-assistant/server:2.10.13
COPY ma_provider/ /app/venv/lib/python3.14/site-packages/music_assistant/providers/ma_alexa/
COPY icons/ /app/icons/
# alexapy 1.40.1 joins relative sign-in form paths, such as Amazon's /ax/claim
# page, to the page URL. 1.30.0, which ships with this server image, cannot sign in.
RUN uv pip install --python /app/venv/bin/python alexapy==1.40.1
