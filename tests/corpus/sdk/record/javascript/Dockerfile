FROM node:24-bookworm-slim
WORKDIR /client
RUN npm init -y >/dev/null && npm install --no-audit --no-fund @azure/service-bus@7.10.0
COPY client.mjs .
CMD ["node", "client.mjs"]
