Projeto desenvolvido como parte das atividades da disciplina de Banco de Dados Não Relacional
Professor Fabrício Dias
Estudante Lucas Rafael da Silva Oliveira


"Configurar um ambiente com Docker Compose contendo:

FastAPI (aplicação principal)

Kafka ou RabbitMQ (sistema de mensageria)

Criar um endpoint REST /enviar que:

Receba um JSON com uma mensagem (ex: nome e texto)

Envie essa mensagem para um tópico (Kafka) ou fila (RabbitMQ)

Criar um consumidor que:

Leia as mensagens do tópico/fila

Exiba no terminal (print) o conteúdo recebido"

Instruções para rodar e testar o código:


-No terminal entre na pasta deste projeto
-Use:
docker compose up
-Ou, por segurança e para evitar conflitos, pode usar:
docker compose down
docker compose build --no-cache
docker compose up
-Se tudo tiver dado certo, teste no http://localhost:8000/docs
-Pode usar a própria função "Post" do Swagger com a mensagem padrão
{
  "nome": "string",
  "texto": "string"
}
-Não apresentando erros nas respostas, deve ter tudo certo.

-Para testar o RabbitMQ entre em http://localhost:15672/
-Tente mandar uma mensagem em QUEUE e observe o resultado.