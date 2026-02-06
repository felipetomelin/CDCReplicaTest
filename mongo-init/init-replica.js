// Script de inicialização do MongoDB
// Este script é executado automaticamente quando o container inicia

// Aguarda o MongoDB estar pronto
print('Aguardando MongoDB inicializar...');

// Cria o database e a collection
db = db.getSiblingDB('cdc_test');

// Cria a collection products com validação básica
db.createCollection('products', {
    validator: {
        $jsonSchema: {
            bsonType: 'object',
            required: ['name', 'price', 'quantity', 'createdAt'],
            properties: {
                name: {
                    bsonType: 'string',
                    description: 'Nome do produto - obrigatório'
                },
                price: {
                    bsonType: 'decimal',
                    description: 'Preço do produto - obrigatório'
                },
                quantity: {
                    bsonType: 'int',
                    description: 'Quantidade em estoque - obrigatório'
                },
                createdAt: {
                    bsonType: 'date',
                    description: 'Data de criação - obrigatório'
                },
                updatedAt: {
                    bsonType: ['date', 'null'],
                    description: 'Data de atualização - opcional'
                }
            }
        }
    }
});

// Cria índices úteis
db.products.createIndex({ name: 1 });
db.products.createIndex({ createdAt: -1 });

print('Database cdc_test e collection products criados com sucesso!');
