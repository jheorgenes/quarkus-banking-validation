package br.com.alura;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Event;

@ApplicationScoped
public class SituacaoCadastralService {

    private final SituacaoCadastralRepository situacaoCadastralRepository;
    private final Event<Agencia> event; //Usando o Event do CDI para enviar a mensagem para o Kafka

    public SituacaoCadastralService(SituacaoCadastralRepository situacaoCadastralRepository, Event<Agencia> event) {
        this.situacaoCadastralRepository = situacaoCadastralRepository;
        this.event = event;
    }

    public void alterar(Agencia agencia) {
        situacaoCadastralRepository.update("situacaoCadastral = ?1 where cnpj = ?2", agencia.getSituacaoCadastral(), agencia.getCnpj());
        event.fire(agencia); //Disparando o evento para o Kafka
    }
}
