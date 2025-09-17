UPDATE audio_files set audio_name='prompt1.wav' where id=1;
UPDATE audio_files set audio_name='prompt2.wav' where id=2;
UPDATE audio_files set audio_name='prompt3.wav' where id=3;


INSERT INTO audio_files (audio_name) values('prompt5.wav')



CREATE TABLE asterisk_call_records_2509111703 AS SELECT * FROM asterisk_call_records;
TRUNCATE TABLE asterisk_call_records RESTART IDENTITY;
CREATE TABLE audio_play_debug_2509111703 AS SELECT * FROM audio_play_debug;
TRUNCATE TABLE audio_play_debug RESTART IDENTITY;