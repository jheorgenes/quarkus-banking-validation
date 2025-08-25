package br.com.alura;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.event.TransactionPhase;

@ApplicationScoped
public class SituacaoCadastralListener {

    // Injetando o producer para enviar a mensagem para o Kafka
    private final InativarAgenciaProducer inativarAgenciaProducer;

    public SituacaoCadastralListener(InativarAgenciaProducer inativarAgenciaProducer) {
        this.inativarAgenciaProducer = inativarAgenciaProducer;
    }

    public void processarEventos(
            // @Observes escuta os eventos emitidos
            // during = TransactionPhase.AFTER_SUCCESS define que o evento será processado após a transação ser concluída
            @Observes(during = TransactionPhase.AFTER_SUCCESS) Agencia agencia
    ) {
        if(agencia.getSituacaoCadastral().equals("INATIVO")) {
            // producer
            inativarAgenciaProducer.enviarMensagem(agencia);
        }
    }
}
