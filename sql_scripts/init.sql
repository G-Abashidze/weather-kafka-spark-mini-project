

-- CREATE WEATHER TABLE
DROP TABLE IF EXISTS Weather;

CREATE TABLE Weather (
    GUID char(36) PRIMARY KEY, 
    name varchar(255),
    country varchar(100),
    lat decimal(10,8),
    lon decimal(11,8),
    local_time datetime,
    temp_c decimal(5,2),
    temp_f decimal(5,2),
    is_day bit,
    condition_text varchar(255),
    condition_icon varchar(1000),
    condition_code int,
    kafka_timestamp TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP

);