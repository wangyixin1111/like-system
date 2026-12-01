-- 点赞系统 MySQL 表结构
-- 由 docker-compose 首次启动 MySQL 时自动执行
CREATE DATABASE IF NOT EXISTS like_system DEFAULT CHARACTER SET utf8mb4;
USE like_system;

-- 聚合计数表：最终与 Redis like:count 一致（可对账）
CREATE TABLE IF NOT EXISTS like_count (
  obj_id      BIGINT      NOT NULL,
  like_count  BIGINT      NOT NULL DEFAULT 0,
  updated_at  DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (obj_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 事件溯源明细表：点赞 +1、取消 -1 各一条；event_id 唯一键保证幂等
CREATE TABLE IF NOT EXISTS like_log (
  id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  event_id    VARCHAR(64)     NOT NULL,
  user_id     BIGINT          NOT NULL,
  obj_id      BIGINT          NOT NULL,
  action      TINYINT         NOT NULL COMMENT '+1 点赞 / -1 取消',
  created_at  DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  UNIQUE KEY uk_event (event_id),
  KEY idx_obj (obj_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
