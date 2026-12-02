#include <algorithm>
#include <cmath>
#include <cstdint>
#include <vector>

// Empirical type-7 percentile of all strictly earlier (timestamp, id) events
// in the trailing thirty days. Quote values are coordinate-compressed by caller.
extern "C" void classify(int64_t size, int64_t n, int64_t old_n,
  const double* prices, const int64_t* counts, const int64_t* timestamp,
  const int64_t* index, const int64_t* old_timestamp, const int64_t* old_index,
  unsigned char* large) {
  std::vector<int64_t> tree(size+1);
  int64_t total=0, oldest=0, step=1;
  while (step <= size/2) step*=2;
  auto add = [&](int64_t idx, int64_t amount) {
    total += amount;
    for (int64_t j=idx+1; j<=size; j+=j&-j) tree[j]+=amount;
  };
  auto at_rank = [&](int64_t rank) {
    int64_t j=0;
    for (int64_t jump=step; jump; jump/=2) {
      auto next=j+jump;
      if(next<=size && tree[next]<=rank) {rank-=tree[next];j=next;}
    }
    return prices[j];
  };
  for(int64_t i=0;i<size;++i) if(counts[i]) add(i,counts[i]);
  for(int64_t i=0;i<n;++i) {
    auto from=timestamp[i]-2592000000LL;
    while(oldest<old_n && old_timestamp[oldest]<from) add(old_index[oldest++],-1);
    if(total) {
      int64_t q=(total-1)*99;
      double low=at_rank(q/100), high=q%100 ? at_rank(q/100+1) : low;
      large[i]=prices[index[i]] > low+(high-low)*(q%100)/100.;
    }
    add(index[i],1);
  }
}
