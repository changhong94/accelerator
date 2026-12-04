package fetch
import("context";"testing";"time";"github.com/kuasar-sandbox/accelerator/pkg/cache")
func TestPrefillExpiryDoesNotReleaseClaimedBlob(t *testing.T){
 a,b:=&prefetchObservedBlob{data:[]byte{1}},&prefetchObservedBlob{data:[]byte{2}}
 g:=&fixedPrefetchGetter{result:cache.CacheHit,blob:cache.NewMemBlob([]byte{3})}
 s:=newPrefetchManifest(densePrefetchManifest(4096,1),g);s.prefilled=map[uint64]cache.Blob{0:a,1:b};defer s.Close()
 held,err:=s.loadChunkAt(context.Background(),0,loadOnDemand);if err!=nil {t.Fatal(err)}
 done:=make(chan struct{},2)
 ExpireSourcePrefillAfterReady(s,5*time.Millisecond,func(format string,_ ...any){if format[0:len("source prefill expired")]=="source prefill expired" {done<-struct{}{}}})
 ExpireSourcePrefillAfterReady(s,time.Hour,nil) // duplicate Ready must not extend lifetime
 select {case <-done:case <-time.After(time.Second):t.Fatal("expiry did not fire")}
 if a.releases.Load()!=0 || b.releases.Load()!=1 {t.Fatal("wrong ownership at expiry")}
 if held.Bytes()[0]!=1 {t.Fatal("claimed data changed")};held.Release()
 next,err:=s.loadChunkAt(context.Background(),0,loadOnDemand);if err!=nil {t.Fatal(err)};next.Release()
 s.Close();if a.releases.Load()!=1 || b.releases.Load()!=1 {t.Fatal("double release")}
}
func TestPrefillCloseBeforeReadyExpiry(t *testing.T){
 b:=&prefetchObservedBlob{data:[]byte{1}};s:=newPrefetchManifest(densePrefetchManifest(4096,1),&fixedPrefetchGetter{});s.prefilled=map[uint64]cache.Blob{0:b}
 ExpireSourcePrefillAfterReady(s,time.Hour,nil);s.Close();ExpireSourcePrefillAfterReady(s,0,nil)
 if b.releases.Load()!=1 {t.Fatal("close did not release exactly once")}
}
