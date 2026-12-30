-- Spring AI 1.x의 채팅 이력을 보존합니다. 클라이언트를 중지한 뒤 chatdb에서 실행합니다.
BEGIN;
ALTER TABLE spring_ai_chat_memory ADD COLUMN IF NOT EXISTS sequence_id BIGINT;

-- 이전 스키마에는 메시지 ID가 없습니다. 같은 시각에 저장한 행은 물리적 순서로 구분합니다.
WITH ordered AS (
    SELECT ctid, row_number() OVER (PARTITION BY conversation_id ORDER BY "timestamp", ctid) - 1 AS seq
    FROM spring_ai_chat_memory
    WHERE sequence_id IS NULL
)
UPDATE spring_ai_chat_memory AS m
SET sequence_id = ordered.seq
FROM ordered
WHERE m.ctid = ordered.ctid;

ALTER TABLE spring_ai_chat_memory ALTER COLUMN sequence_id SET NOT NULL;
COMMIT;
