package flow;

import com.zaxxer.hikari.*;
import java.nio.file.*;
import java.util.*;
import javax.sql.DataSource;
import org.springframework.boot.*;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.http.*;
import org.springframework.scheduling.annotation.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;


@SpringBootApplication
@EnableScheduling
public class Main {
    public static void main(String[] args) throws Exception { var context=SpringApplication.run(Main.class,args);
        if(Boolean.getBoolean("flow.probe")){
            try(context){
                var web=(org.springframework.boot.web.server.context.WebServerApplicationContext)context;
                Path signal=Path.of(".runtime","probe-"+testId()+"-"+ProcessHandle.current().pid());
                Files.writeString(signal,Integer.toString(web.getWebServer().getPort()),StandardOpenOption.CREATE_NEW);
                for(int i=0;i<1200 && !Files.exists(Path.of(signal+".stop"));i++) Thread.sleep(100);
            }
        } }

    static String testId(){
        var id=System.getProperty("flow.testId","");
        if(!id.matches("[0-9a-f]{32}")) throw new IllegalArgumentException();
        return id;
    }
    @Bean HikariDataSource dataSource(){
        var ds=new HikariDataSource();
        String name=Boolean.getBoolean("flow.probe")?testId():"live";
        ds.setJdbcUrl("jdbc:h2:file:./.runtime/"+name+";DATABASE_TO_LOWER=TRUE;WRITE_DELAY=0");
        ds.setMaximumPoolSize(4);
        return ds;
    }
    @Bean Saga saga(DataSource ds){return new Saga(ds);}
    @Bean Pipe pipe(){return new Pipe();}
}
@RestController
@RequestMapping("/api")
class Api {
    final Saga store;
    final Pipe pipe;
    volatile String status="Starting";
    Api(Saga s,Pipe p){store=s;pipe=p;}
    @Scheduled(fixedDelay=300)
    void tick(){
        try{
            pipe.pump(store);
            int held=store.heldCount();
            status=held==0?"Online":"Online · held events: "+held;
        }catch(Exception e){status="Retrying";}
    }
    @GetMapping("/schema") Map<String,Map<String,String>> schema(){return Registry.schemas;}
    @GetMapping Map<String,Object> snapshot(@RequestParam(name="offset",defaultValue="0") int offset,
                                           @RequestParam(name="limit",defaultValue="50") int limit){
        return store.snapshot(offset,limit,status);
    }
    @GetMapping("/{id}/audit") Incident.Report audit(@PathVariable UUID id){return store.audit(id);}
    @PostMapping(value="/{id}/resume/{event}",headers="X-Lab=local")
    void resume(@PathVariable UUID id,@PathVariable UUID event){store.resume(id,event);}
    @GetMapping("/{id}") List<Saga.Event> events(@PathVariable UUID id){return store.events(id);}
    @PostMapping(headers="X-Lab=local")
    void start(@RequestBody String body){store.start(Saga.decodeOrder(body));}
    @PostMapping(value="/{id}/replay",headers="X-Lab=local")
    Map<String,Integer> replay(@PathVariable UUID id,@RequestParam(name="expectedReceipts",required=false) Integer expected){
        return Map.of("applied",store.replay(id,expected));
    }
    @ExceptionHandler({IllegalArgumentException.class,tools.jackson.core.JacksonException.class})
    @ResponseStatus(HttpStatus.BAD_REQUEST) void invalid(){}
    @ExceptionHandler(Saga.Conflict.class) @ResponseStatus(HttpStatus.CONFLICT) void conflict(){}
}


