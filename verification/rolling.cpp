// Independent rolling multiset. The deque orders expirations by UTC millisecond.
#include <cstdint>
#include <deque>
#include <memory>
#include <random>
#include <stdexcept>
#include <vector>

struct Node {
    double key;
    uint64_t priority, count = 1, total = 1;
    std::unique_ptr<Node> left, right;
    Node(double key, uint64_t priority):key(key),priority(priority){}
};
using Tree = std::unique_ptr<Node>;
static uint64_t size(const Tree& t){return t ? t->total : 0;}
static void update(Tree& t){if(t)t->total=size(t->left)+size(t->right)+t->count;}
static void rotate(Tree& t,bool left){
    Tree child=std::move(left?t->right:t->left);
    if(left){t->right=std::move(child->left);update(t);child->left=std::move(t);}
    else{t->left=std::move(child->right);update(t);child->right=std::move(t);}
    t=std::move(child);update(t);
}
static Tree merge(Tree a,Tree b){
    if(!a)return b;
    if(!b)return a;
    if(a->priority>b->priority){a->right=merge(std::move(a->right),std::move(b));update(a);return a;}
    b->left=merge(std::move(a),std::move(b->left));update(b);return b;
}
struct Clock {
    std::mt19937_64 gen{20261202};
    Tree tree;
    std::deque<std::pair<int64_t,double>> times;
    int64_t prior=-1;
    void change(Tree& t,double key,int dir){
        if(!t){if(dir<0)throw std::runtime_error("missing observation");t=std::make_unique<Node>(key,gen());return;}
        if(key==t->key){
            if(dir>0)++t->count;
            else if(--t->count==0){t=merge(std::move(t->left),std::move(t->right));return;}
        }else{
            bool right=key>t->key;Tree& child=right?t->right:t->left;
            change(child,key,dir);
            if(child && child->priority>t->priority)rotate(t,right);
        }
        update(t);
    }
    double at(const Node *t,uint64_t i){
        while(t){
            uint64_t n=size(t->left);
            if(i<n)t=t->left.get();
            else if(i<n+t->count)return t->key;
            else{i-=n+t->count;t=t->right.get();}
        }
        throw std::runtime_error("rank out of range");
    }
    bool advance(int64_t ts,double x){
        if(ts<prior || !(x>=0.0))throw std::runtime_error("invalid sequence");
        prior=ts;
        while(!times.empty() && times.front().first<ts-2592000000LL){
            change(tree,times.front().second,-1);times.pop_front();
        }
        bool exceeds=false;
        if(uint64_t n=size(tree)){
            uint64_t p=(n-1)*99, rank=p/100, frac=p%100;
            double low=at(tree.get(),rank);
            double cutoff=frac?low+(at(tree.get(),rank+1)-low)*(double(frac)/100.0):low;
            exceeds=x>cutoff;
        }
        change(tree,x,1);times.emplace_back(ts,x);
        return exceeds;
    }
};
extern "C" {
void* create_clock(){try{return new Clock;}catch(...){return nullptr;}}
void destroy_clock(void* p){delete static_cast<Clock*>(p);}
int classify(void* p,int64_t n,const int64_t* ts,const double* x,uint8_t* result){
    try{for(int64_t i=0;i<n;++i)result[i]=static_cast<Clock*>(p)->advance(ts[i],x[i]);return 0;}
    catch(...){return -1;}
}
}
