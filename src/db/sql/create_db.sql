CREATE TABLE IF NOT EXISTS public.asterisk_call_records
(
    id SERIAL PRIMARY KEY,
    -- id integer NOT NULL DEFAULT nextval('asterisk_call_records_id_seq'::regclass),
    record_time timestamp with time zone DEFAULT now(),
    agi_channel text COLLATE pg_catalog."default",
    agi_uniqueid text COLLATE pg_catalog."default",
    agi_callerid_num text COLLATE pg_catalog."default",
    agi_callerid_name text COLLATE pg_catalog."default",
    agi_context text COLLATE pg_catalog."default",
    agi_extension text COLLATE pg_catalog."default",
    agi_priority text COLLATE pg_catalog."default",
    agi_request text COLLATE pg_catalog."default",
    agi_args text COLLATE pg_catalog."default",
    insertion_status text COLLATE pg_catalog."default" DEFAULT 'success'::text
    -- CONSTRAINT asterisk_call_records_pkey PRIMARY KEY (id)
);

TABLESPACE pg_default;

ALTER TABLE IF EXISTS public.asterisk_call_records
    OWNER to postgres;

COMMENT ON TABLE public.asterisk_call_records
    IS 'Records information about Asterisk AGI calls.';

COMMENT ON COLUMN public.asterisk_call_records.record_time
    IS 'Timestamp when the AGI script recorded the call.';

COMMENT ON COLUMN public.asterisk_call_records.agi_channel
    IS 'The Asterisk channel name (e.g., SIP/provider-00000001).';

COMMENT ON COLUMN public.asterisk_call_records.agi_uniqueid
    IS 'The unique ID of the call.';

COMMENT ON COLUMN public.asterisk_call_records.agi_callerid_num
    IS 'The caller ID number.';

COMMENT ON COLUMN public.asterisk_call_records.agi_callerid_name
    IS 'The caller ID name.';

COMMENT ON COLUMN public.asterisk_call_records.agi_context
    IS 'The dialplan context where AGI was executed.';

COMMENT ON COLUMN public.asterisk_call_records.agi_extension
    IS 'The dialplan extension where AGI was executed.';

COMMENT ON COLUMN public.asterisk_call_records.agi_priority
    IS 'The dialplan priority where AGI was executed.';

COMMENT ON COLUMN public.asterisk_call_records.agi_request
    IS 'The full AGI request string (e.g., agi://localhost/record_call.py).';

COMMENT ON COLUMN public.asterisk_call_records.agi_args
    IS 'Arguments passed to the AGI script (comma-separated).';

COMMENT ON COLUMN public.asterisk_call_records.insertion_status
    IS 'Status of the database insertion (e.g., success, failed).';
    
CREATE TABLE IF NOT EXISTS public.audio_files
(
    id SERIAL PRIMARY KEY,
    -- id integer NOT NULL DEFAULT nextval('audio_files_id_seq'::regclass),
    audio_name character varying(255) COLLATE pg_catalog."default" NOT NULL,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP
    -- CONSTRAINT audio_files_pkey PRIMARY KEY (id)
);

INSERT INTO public.audio_files (audio_name) VALUES ('prompt1.ul'), ('prompt5.ul'), ('prompt3.ul'), ('prompt4.ul'), ('prompt5.ul');

CREATE TABLE audio_play_debug (
    id SERIAL PRIMARY KEY,
    channel_id VARCHAR(100) NOT NULL,        -- 通道ID
    unique_id VARCHAR(100) NOT NULL,         -- 唯一ID
    caller_num VARCHAR(50),                  -- 呼叫者号码
    caller_name VARCHAR(100),                -- 呼叫者姓名
    
    -- 音频播放状态（布尔值）
    audio1_played BOOLEAN DEFAULT FALSE,    -- 音频1是否播放
    audio2_played BOOLEAN DEFAULT FALSE,     -- 音频2是否播放  
    audio3_played BOOLEAN DEFAULT FALSE,    -- 音频3是否播放
    audio4_played BOOLEAN DEFAULT FALSE,    -- 音频4是否播放
    audio5_played BOOLEAN DEFAULT FALSE,    -- 音频5是否播放
    
    -- 音频文件名
    audio1_file VARCHAR(255),               -- 音频1文件名
    audio2_file VARCHAR(255),               -- 音频2文件名
    audio3_file VARCHAR(255),               -- 音频3文件名
    audio4_file VARCHAR(255),               -- 音频4文件名
    audio5_file VARCHAR(255),               -- 音频5文件名
    -- 播放成功状态
    audio1_success BOOLEAN DEFAULT FALSE,    -- 音频1播放成功
    audio2_success BOOLEAN DEFAULT FALSE,   -- 音频2播放成功
    audio3_success BOOLEAN DEFAULT FALSE,  -- 音频3播放成功
    audio4_success BOOLEAN DEFAULT FALSE,  -- 音频4播放成功
    audio5_success BOOLEAN DEFAULT FALSE,  -- 音频5播放成功
    -- 错误信息
    audio1_error TEXT,                      -- 音频1错误信息
    audio2_error TEXT,                      -- 音频2错误信息
    audio3_error TEXT,                      -- 音频3错误信息
    audio4_error TEXT,                      -- 音频4错误信息
    audio5_error TEXT,                      -- 音频5错误信息
    audio1_play_time TIMESTAMP,
    audio2_play_time TIMESTAMP,
    audio3_play_time TIMESTAMP,
    audio4_play_time TIMESTAMP,
    audio5_play_time TIMESTAMP,
    -- 时间信息
    call_start_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    call_end_time TIMESTAMP,
    total_duration DECIMAL(10,2),          -- 总持续时间（秒，支持小数）
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
