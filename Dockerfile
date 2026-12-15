# 换乘小屋 实时服务镜像
# 平台会用它把 server.js 跑起来；监听端口由环境变量 PORT 决定（云托管默认 80）
FROM node:20-alpine

WORKDIR /app

# 先装依赖，利用镜像层缓存
COPY package.json ./
RUN npm install --omit=dev --no-audit --no-fund

COPY server.js ./

ENV PORT=80
EXPOSE 80

CMD ["node", "server.js"]
