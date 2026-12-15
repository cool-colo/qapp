CREATE TABLE IF NOT EXISTS `live_task_action` (
  `id` BIGINT NOT NULL AUTO_INCREMENT,
  `trade_date` DATE NOT NULL,
  `account_id` VARCHAR(64) NOT NULL,
  `trader_id` VARCHAR(64) NOT NULL,
  `instance_id` VARCHAR(36) NOT NULL,
  `sequence` BIGINT NOT NULL,
  `action_ns` BIGINT NOT NULL,
  `task_id` VARCHAR(64) NOT NULL,
  `run_id` VARCHAR(64) NOT NULL,
  `action` VARCHAR(40) NOT NULL,
  `reason` TEXT NOT NULL,
  `target_version` VARCHAR(128) NULL,
  `evidence` JSON NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_task_action` (`account_id`, `trader_id`, `instance_id`, `sequence`),
  KEY `ix_task_action_day` (`account_id`, `trader_id`, `trade_date`, `action_ns`),
  KEY `ix_task_action_task` (`account_id`, `trader_id`, `trade_date`, `task_id`, `action_ns`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
