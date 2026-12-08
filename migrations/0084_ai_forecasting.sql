-- Migration 0084: Report AI forecasts with Prophet + a sequential correction (Farah, 2026-12-08).
-- *** FARAH BRANCH *** (port of LAUMC's migration 0169)
--
-- Farah asked for LAUMC's model in place of the straight line. utils/forecasting.py trains it every
-- morning after the nightly ETL, the page reads what it stored.
--
-- ai_calendar        holidays and closures, editable on the Report AI page (admins).
--                      closure    a public holiday (the site closes or runs reduced)
--                      half_day   a half day
--                      no_effect  listed but worked
--                      event      a period left out of training (strike, outage, unrest)
--                    Seed: Côte d'Ivoire's public holidays 2024-2028. Fixed and Christian dates are
--                    exact. The Islamic ones (Korité, Tabaski, Maouloud, Nuit du Destin) follow the
--                    moon and are announced a few days ahead: 2024 is as observed, later years are
--                    estimates the operator corrects on the page when the date is announced.
-- ai_forecast        the latest forecast per series (volume, device:<AE>, storage), one row a day
-- ai_forecast_run    how each series was trained, and what the page explains (JSONB info)
-- ai_forecast_check  each forecast day, once it happened: what the model said the night before and
--                    what came (the next-day error shown on the page)

CREATE TABLE IF NOT EXISTS public.ai_calendar (
    id          SERIAL PRIMARY KEY,
    start_date  DATE NOT NULL,
    end_date    DATE NOT NULL,
    name        TEXT NOT NULL,
    kind        TEXT NOT NULL CHECK (kind IN ('closure', 'half_day', 'no_effect', 'event')),
    source      TEXT NOT NULL DEFAULT 'seed' CHECK (source IN ('seed', 'user')),
    created_by  TEXT,
    created_at  TIMESTAMP NOT NULL DEFAULT now(),
    CHECK (end_date >= start_date),
    UNIQUE (start_date, name)
);

CREATE TABLE IF NOT EXISTS public.ai_forecast (
    series_key  TEXT NOT NULL,
    ds          DATE NOT NULL,
    yhat        DOUBLE PRECISION NOT NULL,
    yhat_lower  DOUBLE PRECISION,
    yhat_upper  DOUBLE PRECISION,
    PRIMARY KEY (series_key, ds)
);

CREATE TABLE IF NOT EXISTS public.ai_forecast_run (
    series_key    TEXT PRIMARY KEY,
    model         TEXT NOT NULL,
    trained_from  DATE,
    trained_to    DATE,
    run_at        TIMESTAMP NOT NULL DEFAULT now(),
    info          JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE IF NOT EXISTS public.ai_forecast_check (
    series_key  TEXT NOT NULL,
    ds          DATE NOT NULL,
    forecast    DOUBLE PRECISION NOT NULL,
    actual      DOUBLE PRECISION NOT NULL,
    made_on     DATE NOT NULL,
    PRIMARY KEY (series_key, ds)
);

-- Côte d'Ivoire public holidays. "(estimate)" in a name = a lunar date to confirm.
INSERT INTO public.ai_calendar (start_date, end_date, name, kind) VALUES
    ('2024-01-01', '2024-01-01', 'Jour de l''An', 'closure'),
    ('2024-04-01', '2024-04-01', 'Lundi de Pâques', 'closure'),
    ('2024-04-06', '2024-04-06', 'Lendemain de la Nuit du Destin', 'closure'),
    ('2024-04-10', '2024-04-10', 'Korité (Aïd el-Fitr)', 'closure'),
    ('2024-05-01', '2024-05-01', 'Fête du Travail', 'closure'),
    ('2024-05-09', '2024-05-09', 'Ascension', 'closure'),
    ('2024-05-20', '2024-05-20', 'Lundi de Pentecôte', 'closure'),
    ('2024-06-16', '2024-06-16', 'Tabaski (Aïd el-Kébir)', 'closure'),
    ('2024-08-07', '2024-08-07', 'Fête de l''Indépendance', 'closure'),
    ('2024-08-15', '2024-08-15', 'Assomption', 'closure'),
    ('2024-09-16', '2024-09-16', 'Lendemain du Maouloud', 'closure'),
    ('2024-11-01', '2024-11-01', 'Toussaint', 'closure'),
    ('2024-11-15', '2024-11-15', 'Journée nationale de la Paix', 'closure'),
    ('2024-12-25', '2024-12-25', 'Noël', 'closure'),

    ('2025-01-01', '2025-01-01', 'Jour de l''An', 'closure'),
    ('2025-03-27', '2025-03-27', 'Lendemain de la Nuit du Destin (estimate)', 'closure'),
    ('2025-03-31', '2025-03-31', 'Korité (Aïd el-Fitr)', 'closure'),
    ('2025-04-21', '2025-04-21', 'Lundi de Pâques', 'closure'),
    ('2025-05-01', '2025-05-01', 'Fête du Travail', 'closure'),
    ('2025-05-29', '2025-05-29', 'Ascension', 'closure'),
    ('2025-06-06', '2025-06-06', 'Tabaski (Aïd el-Kébir)', 'closure'),
    ('2025-06-09', '2025-06-09', 'Lundi de Pentecôte', 'closure'),
    ('2025-08-07', '2025-08-07', 'Fête de l''Indépendance', 'closure'),
    ('2025-08-15', '2025-08-15', 'Assomption', 'closure'),
    ('2025-09-05', '2025-09-05', 'Lendemain du Maouloud (estimate)', 'closure'),
    ('2025-11-01', '2025-11-01', 'Toussaint', 'closure'),
    ('2025-11-15', '2025-11-15', 'Journée nationale de la Paix', 'closure'),
    ('2025-12-25', '2025-12-25', 'Noël', 'closure'),

    ('2026-01-01', '2026-01-01', 'Jour de l''An', 'closure'),
    ('2026-03-17', '2026-03-17', 'Lendemain de la Nuit du Destin (estimate)', 'closure'),
    ('2026-03-20', '2026-03-20', 'Korité (Aïd el-Fitr) (estimate)', 'closure'),
    ('2026-04-06', '2026-04-06', 'Lundi de Pâques', 'closure'),
    ('2026-05-01', '2026-05-01', 'Fête du Travail', 'closure'),
    ('2026-05-14', '2026-05-14', 'Ascension', 'closure'),
    ('2026-05-25', '2026-05-25', 'Lundi de Pentecôte', 'closure'),
    ('2026-05-27', '2026-05-27', 'Tabaski (Aïd el-Kébir) (estimate)', 'closure'),
    ('2026-08-07', '2026-08-07', 'Fête de l''Indépendance', 'closure'),
    ('2026-08-15', '2026-08-15', 'Assomption', 'closure'),
    ('2026-08-26', '2026-08-26', 'Lendemain du Maouloud (estimate)', 'closure'),
    ('2026-11-01', '2026-11-01', 'Toussaint', 'closure'),
    ('2026-11-15', '2026-11-15', 'Journée nationale de la Paix', 'closure'),
    ('2026-12-25', '2026-12-25', 'Noël', 'closure'),

    ('2027-01-01', '2027-01-01', 'Jour de l''An', 'closure'),
    ('2027-03-06', '2027-03-06', 'Lendemain de la Nuit du Destin (estimate)', 'closure'),
    ('2027-03-10', '2027-03-10', 'Korité (Aïd el-Fitr) (estimate)', 'closure'),
    ('2027-03-29', '2027-03-29', 'Lundi de Pâques', 'closure'),
    ('2027-05-01', '2027-05-01', 'Fête du Travail', 'closure'),
    ('2027-05-06', '2027-05-06', 'Ascension', 'closure'),
    ('2027-05-17', '2027-05-17', 'Lundi de Pentecôte', 'closure'),
    ('2027-05-17', '2027-05-17', 'Tabaski (Aïd el-Kébir) (estimate)', 'closure'),
    ('2027-08-07', '2027-08-07', 'Fête de l''Indépendance', 'closure'),
    ('2027-08-15', '2027-08-15', 'Assomption', 'closure'),
    ('2027-08-16', '2027-08-16', 'Lendemain du Maouloud (estimate)', 'closure'),
    ('2027-11-01', '2027-11-01', 'Toussaint', 'closure'),
    ('2027-11-15', '2027-11-15', 'Journée nationale de la Paix', 'closure'),
    ('2027-12-25', '2027-12-25', 'Noël', 'closure'),

    ('2028-01-01', '2028-01-01', 'Jour de l''An', 'closure'),
    ('2028-02-23', '2028-02-23', 'Lendemain de la Nuit du Destin (estimate)', 'closure'),
    ('2028-02-27', '2028-02-27', 'Korité (Aïd el-Fitr) (estimate)', 'closure'),
    ('2028-04-17', '2028-04-17', 'Lundi de Pâques', 'closure'),
    ('2028-05-01', '2028-05-01', 'Fête du Travail', 'closure'),
    ('2028-05-05', '2028-05-05', 'Tabaski (Aïd el-Kébir) (estimate)', 'closure'),
    ('2028-05-25', '2028-05-25', 'Ascension', 'closure'),
    ('2028-06-05', '2028-06-05', 'Lundi de Pentecôte', 'closure'),
    ('2028-08-04', '2028-08-04', 'Lendemain du Maouloud (estimate)', 'closure'),
    ('2028-08-07', '2028-08-07', 'Fête de l''Indépendance', 'closure'),
    ('2028-08-15', '2028-08-15', 'Assomption', 'closure'),
    ('2028-11-01', '2028-11-01', 'Toussaint', 'closure'),
    ('2028-11-15', '2028-11-15', 'Journée nationale de la Paix', 'closure'),
    ('2028-12-25', '2028-12-25', 'Noël', 'closure')
ON CONFLICT (start_date, name) DO NOTHING;
