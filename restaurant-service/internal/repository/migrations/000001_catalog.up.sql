CREATE TABLE restaurants (
    id uuid PRIMARY KEY,
    owner_user_id uuid NOT NULL,
    name text NOT NULL CHECK (btrim(name) <> ''),
    description text NOT NULL DEFAULT '',
    pickup_id text NOT NULL CHECK (btrim(pickup_id) <> ''),
    zone text NOT NULL CHECK (btrim(zone) <> ''),
    time_zone text NOT NULL CHECK (btrim(time_zone) <> ''),
    version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
    archived boolean NOT NULL DEFAULT false
);
CREATE INDEX restaurants_active_by_owner ON restaurants (owner_user_id, id) WHERE NOT archived;

CREATE TABLE restaurant_opening_hours (
    restaurant_id uuid NOT NULL REFERENCES restaurants(id),
    weekday smallint NOT NULL CHECK (weekday BETWEEN 0 AND 6),
    opens_at time NOT NULL,
    closes_at time NOT NULL,
    PRIMARY KEY (restaurant_id, weekday, opens_at),
    CHECK (opens_at < closes_at)
);

CREATE TABLE menus (
    id uuid PRIMARY KEY,
    restaurant_id uuid NOT NULL UNIQUE REFERENCES restaurants(id),
    version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
    UNIQUE (id, restaurant_id)
);

CREATE TABLE food_categories (
    id uuid PRIMARY KEY,
    restaurant_id uuid NOT NULL REFERENCES restaurants(id),
    name text NOT NULL CHECK (btrim(name) <> ''),
    UNIQUE (id, restaurant_id)
);

CREATE TABLE food_items (
    id uuid PRIMARY KEY,
    restaurant_id uuid NOT NULL REFERENCES restaurants(id),
    menu_id uuid NOT NULL,
    category_id uuid NOT NULL,
    name text NOT NULL CHECK (btrim(name) <> ''),
    description text NOT NULL DEFAULT '',
    unit_price_minor bigint NOT NULL CHECK (unit_price_minor >= 0),
    currency text NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    available boolean NOT NULL DEFAULT true,
    archived boolean NOT NULL DEFAULT false,
    options jsonb NOT NULL DEFAULT '[]'::jsonb CHECK (jsonb_typeof(options) = 'array'),
    version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
    FOREIGN KEY (menu_id, restaurant_id) REFERENCES menus(id, restaurant_id),
    FOREIGN KEY (category_id, restaurant_id) REFERENCES food_categories(id, restaurant_id),
    CHECK (NOT archived OR NOT available)
);
CREATE INDEX food_items_active_menu ON food_items (menu_id, id) WHERE available AND NOT archived;
