package sn.supervision.flink.redis;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;

import java.time.Duration;

/** Options du connecteur 'redis-lookup' (clause WITH de la table Flink SQL). */
public final class RedisOptions {

    private RedisOptions() {}

    public static final ConfigOption<String> HOST =
            ConfigOptions.key("host").stringType().noDefaultValue()
                    .withDescription("Hôte Redis.");

    public static final ConfigOption<Integer> PORT =
            ConfigOptions.key("port").intType().defaultValue(6379)
                    .withDescription("Port Redis.");

    public static final ConfigOption<Integer> DATABASE =
            ConfigOptions.key("database").intType().defaultValue(0)
                    .withDescription("Numéro de base Redis.");

    public static final ConfigOption<String> PASSWORD =
            ConfigOptions.key("password").stringType().noDefaultValue()
                    .withDescription("Mot de passe Redis (facultatif).");

    public static final ConfigOption<String> KEY_PREFIX =
            ConfigOptions.key("key-prefix").stringType().defaultValue("")
                    .withDescription("Préfixe ajouté à la clé de jointure : la ligne est lue dans le hash Redis "
                            + "'<key-prefix><valeur de la clé>' ; chaque champ du hash alimente la colonne du même nom.");

    public static final ConfigOption<Duration> TIMEOUT =
            ConfigOptions.key("timeout").durationType().defaultValue(Duration.ofSeconds(2))
                    .withDescription("Délai de connexion et de lecture.");
}
