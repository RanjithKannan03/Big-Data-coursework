package bigdata.transformations.pairing;

import org.apache.spark.api.java.function.PairFunction;

import bigdata.objects.StockPrice;
import scala.Tuple2;


/**
 * A transformation class that maps a Ticker and StockPrice
 * * Implements PairFunction<InputType, KeyType, ValueType>
 */
public class PriceTickerPairing implements PairFunction<StockPrice, String, StockPrice> {
	private static final long serialVersionUID = -5338531890731978340L;

	@Override
    public Tuple2<String, StockPrice> call(StockPrice sp) throws Exception {
        // We extract the ticker symbol to serve as the key
        String ticker = sp.getStockTicker();
        
        // Return a Tuple2 containing the key and the original object as the value
        return new Tuple2<>(ticker, sp);
    }
}