# ---- 构建阶段 ----
FROM golang:1.27-alpine AS build
WORKDIR /src

# 先拷贝依赖清单，利用 Docker 层缓存
COPY go.mod go.sum ./
RUN go mod download

# 拷贝源码并构建静态二进制
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/like-system .

# ---- 运行阶段 ----
FROM alpine:3.20
RUN addgroup -S app && adduser -S -G app app
COPY --from=build /out/like-system /usr/local/bin/like-system
USER app
EXPOSE 8080
ENTRYPOINT ["like-system"]
