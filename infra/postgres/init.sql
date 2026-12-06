-- ============================================================================
-- SCHEMA OLTP RELACIONAL (PostgreSQL 16) - PRONTO PARA DEBEZIUM CDC & SCD2
-- ============================================================================

CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- Função utilitária para manter atualizado_em sincronizado automaticamente
CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.atualizado_em = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- 1. Clientes (mudanças de cidade/estado/segmento alimentarão SCD Tipo 2 na Fase 4)
CREATE TABLE IF NOT EXISTS clientes (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    nome VARCHAR(150) NOT NULL,
    email VARCHAR(160) NOT NULL UNIQUE,
    cpf VARCHAR(14) NOT NULL UNIQUE,
    cidade VARCHAR(100) NOT NULL,
    estado CHAR(2) NOT NULL,
    segmento VARCHAR(20) NOT NULL DEFAULT 'bronze'
        CHECK (segmento IN ('bronze', 'silver', 'gold', 'vip')),
    criado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    atualizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TRIGGER trg_clientes_updated_at
BEFORE UPDATE ON clientes
FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- 2. Produtos (mudanças de preco_atual alimentarão SCD Tipo 2 na Fase 4)
CREATE TABLE IF NOT EXISTS produtos (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    sku VARCHAR(40) NOT NULL UNIQUE,
    nome VARCHAR(180) NOT NULL,
    categoria VARCHAR(60) NOT NULL,
    marca VARCHAR(80) NOT NULL,
    preco_atual NUMERIC(10, 2) NOT NULL CHECK (preco_atual > 0),
    custo NUMERIC(10, 2) NOT NULL CHECK (custo >= 0),
    estoque INT NOT NULL DEFAULT 100 CHECK (estoque >= 0),
    ativo BOOLEAN NOT NULL DEFAULT TRUE,
    criado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    atualizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TRIGGER trg_produtos_updated_at
BEFORE UPDATE ON produtos
FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- 3. Pedidos (cabeçalho transacional)
CREATE TABLE IF NOT EXISTS pedidos (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    cliente_id UUID NOT NULL REFERENCES clientes(id),
    status VARCHAR(25) NOT NULL DEFAULT 'criado'
        CHECK (status IN ('criado', 'pago', 'enviado', 'entregue', 'cancelado')),
    metodo_pagamento VARCHAR(25) NOT NULL
        CHECK (metodo_pagamento IN ('pix', 'cartao_credito', 'boleto')),
    valor_frete NUMERIC(10, 2) NOT NULL DEFAULT 0.00 CHECK (valor_frete >= 0),
    valor_desconto NUMERIC(10, 2) NOT NULL DEFAULT 0.00 CHECK (valor_desconto >= 0),
    valor_total NUMERIC(12, 2) NOT NULL CHECK (valor_total >= 0),
    endereco_entrega_cidade VARCHAR(100) NOT NULL,
    endereco_entrega_estado CHAR(2) NOT NULL,
    criado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    atualizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_pedidos_cliente_id ON pedidos(cliente_id);
CREATE INDEX IF NOT EXISTS idx_pedidos_criado_em ON pedidos(criado_em);

CREATE TRIGGER trg_pedidos_updated_at
BEFORE UPDATE ON pedidos
FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- 4. Itens do Pedido (granularidade de linha para tabela fato de itens)
CREATE TABLE IF NOT EXISTS itens_pedido (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    pedido_id UUID NOT NULL REFERENCES pedidos(id) ON DELETE CASCADE,
    produto_id UUID NOT NULL REFERENCES produtos(id),
    quantidade INT NOT NULL CHECK (quantidade > 0),
    preco_unitario NUMERIC(10, 2) NOT NULL CHECK (preco_unitario > 0),
    subtotal NUMERIC(12, 2) NOT NULL CHECK (subtotal > 0),
    criado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_itens_pedido_pedido_id ON itens_pedido(pedido_id);
CREATE INDEX IF NOT EXISTS idx_itens_pedido_produto_id ON itens_pedido(produto_id);

-- ============================================================================
-- PREPARAÇÃO CDC (DEBEZIUM):
-- REPLICA IDENTITY FULL garante que eventos UPDATE e DELETE tragam o estado
-- completo em "before" E "after" no envelope CDC do Kafka.
-- ============================================================================
ALTER TABLE clientes REPLICA IDENTITY FULL;
ALTER TABLE produtos REPLICA IDENTITY FULL;
ALTER TABLE pedidos REPLICA IDENTITY FULL;
ALTER TABLE itens_pedido REPLICA IDENTITY FULL;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'dbz_ecommerce_pub') THEN
        CREATE PUBLICATION dbz_ecommerce_pub FOR TABLE clientes, produtos, pedidos, itens_pedido;
    END IF;
END
$$;

-- ============================================================================
-- SEED INICIAL DE CATÁLOGO (Idempotente)
-- ============================================================================
INSERT INTO produtos (sku, nome, categoria, marca, preco_atual, custo, estoque) VALUES
    ('ELE-NB-001', 'Notebook Ultrafino Pro 16GB SSD 512GB', 'Informática', 'TechNova', 4299.90, 3100.00, 150),
    ('ELE-MN-002', 'Monitor IPS 27" QuadHD 165Hz', 'Informática', 'VisionMax', 1649.00, 1090.00, 200),
    ('ELE-FN-003', 'Fone Bluetooth ANC Studio Over-Ear', 'Eletrônicos', 'SoundPulse', 699.90, 380.00, 350),
    ('ELE-SM-004', 'Smartphone 5G 256GB Tela AMOLED', 'Eletrônicos', 'AeroPhone', 2899.00, 1950.00, 180),
    ('CAS-CF-005', 'Cafeteira Espresso Automática Inox', 'Casa e Cozinha', 'BaristaHome', 849.90, 490.00, 220),
    ('CAS-AR-006', 'Robô Aspirador Inteligente Mapeamento Laser', 'Casa e Cozinha', 'CleanBot', 1599.00, 980.00, 140),
    ('CAS-CD-007', 'Cadeira Ergonômica Mesh Apoio Lombar', 'Escritório', 'ErgoWork', 1199.00, 670.00, 160),
    ('ESP-TN-008', 'Tênis Corrida Carbon Plate Pro', 'Esportes', 'RunFast', 799.90, 390.00, 300),
    ('ESP-RL-009', 'Smartwatch GPS Multiesportivo', 'Esportes', 'PulseTrack', 999.00, 540.00, 240),
    ('LIV-DE-010', 'Fundamentos de Engenharia de Dados', 'Livros', 'AltaTech Editora', 139.90, 52.00, 500),
    ('LIV-AR-011', 'Arquitetura de Dados Orientada a Eventos', 'Livros', 'AltaTech Editora', 119.90, 44.00, 450),
    ('GAM-TC-012', 'Teclado Mecânico Sem Fio Switch Tátil', 'Informática', 'KeyForge', 459.90, 220.00, 320)
ON CONFLICT (sku) DO NOTHING;
