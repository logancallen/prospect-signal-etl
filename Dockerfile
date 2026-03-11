FROM node:20-slim

WORKDIR /app

COPY package*.json ./
RUN npm install --production

COPY . .

# Default: run ETL pipeline
CMD ["node", "index.js", "--run"]
