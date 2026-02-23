package bigdata.transformations.filters;

import bigdata.objects.AssetFeatures;
import org.apache.spark.api.java.function.Function;
import scala.Tuple2;

public class VolitilityFilter implements Function<Tuple2<String, AssetFeatures>, Boolean>{
	
	private static final long serialVersionUID = 2722813835595234771L;
	private final double ceiling;
	
	public VolitilityFilter(double ceiling) {
		this.ceiling=ceiling;
	}
	
	// filter by volitility ceiling
	
	@Override
    public Boolean call(Tuple2<String, AssetFeatures> tuple) throws Exception {
                AssetFeatures features = tuple._2;
        return features.getAssetVolitility() < this.ceiling;
    }

}
