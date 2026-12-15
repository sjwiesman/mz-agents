-- The opening orders enter the same source relation as new tickets.
INSERT INTO sim.listings VALUES
    ('AAPL', 'Apple Inc.',      22140, 22648, 50000000, 10000000, 60000),
    ('NVDA', 'NVIDIA Corp.',    13892, 14213, 50000000, 10000000, 60000),
    ('MSFT', 'Microsoft Corp.', 42360, 42058, 50000000, 10000000, 60000),
    ('TSLA', 'Tesla Inc.',      25324, 24865, 50000000, 10000000, 60000),
    ('AMZN', 'Amazon.com Inc.', 19850, 20123, 50000000, 10000000, 60000),
    ('META', 'Meta Platforms',  58219, 58641, 50000000, 10000000, 60000);

INSERT INTO sim.orders (id, symbol, quantity) VALUES
    ('opening-AAPL', 'AAPL',  320),
    ('opening-NVDA', 'NVDA',  540),
    ('opening-MSFT', 'MSFT',  175),
    ('opening-TSLA', 'TSLA', -240),
    ('opening-AMZN', 'AMZN',  225),
    ('opening-META', 'META',  -95);
