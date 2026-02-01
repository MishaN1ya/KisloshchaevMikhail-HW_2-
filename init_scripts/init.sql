CREATE TABLE IF NOT EXISTS pets (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    species TEXT NOT NULL,
    birth_year INT,
    photo TEXT,
    fav_foods TEXT[]
);

CREATE TABLE IF NOT EXISTS food (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    mfr TEXT,
    serving_qty NUMERIC,
    serving_unit TEXT,
    calories_total INT,
    calories_fat INT,
    total_fat NUMERIC,
    saturated_fat NUMERIC,
    cholesterol INT,
    sodium INT,
    carb NUMERIC,
    fiber NUMERIC,
    protein NUMERIC,
    vitamin_a INT,
    vitamin_c INT,
    mineral_ca INT,
    mineral_fe INT
);