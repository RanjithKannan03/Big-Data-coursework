package bigdata.util;

import bigdata.objects.StockPrice;
import java.util.Comparator;
import java.io.Serializable;
import java.time.Instant;


public class StockPriceDateComparator implements Comparator<StockPrice>, Serializable {
    private static final long serialVersionUID = 809360368234623123L;

	@Override
    public int compare(StockPrice p1, StockPrice p2) {
        Instant d1 = TimeUtil.fromDate(p1.getYear(), p1.getMonth(), p1.getDay());
        Instant d2 = TimeUtil.fromDate(p2.getYear(), p2.getMonth(), p2.getDay());
        return d1.compareTo(d2);
    }
}