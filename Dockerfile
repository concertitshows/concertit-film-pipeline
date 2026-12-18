FROM node:22-bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY server.mjs render.mjs security.mjs join.mjs songs.mjs segments.mjs waitlist.mjs ./
ENV DATA_DIR=/data
EXPOSE 8787
CMD ["node", "server.mjs"]
